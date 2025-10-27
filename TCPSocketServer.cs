// TCPSocketServer.cs

using System;
using System.Collections.Generic;
using System.Diagnostics;
using System.IO;
using System.Net;
using System.Net.Sockets;
using System.Text;
using System.Threading.Tasks;

namespace TcpSocket
{
    public class TCPSocketServer
    {
        IPAddress? mIP;
        int mPort;

        // TCP 연결 수락용 리스너
        TcpListener? mTCPListener;

        List<TcpClient> mClients;

        public TCPSocketServer()
        {
            mClients = new List<TcpClient>();
        }

        // 서버 실행 여부를 제어하는 플래그
        public bool KeepRunning { get; set; } = false;

        // 비동기 서버 시작 메서드
        public async Task StartServerListeningAsync(IPAddress? ipaddr = null, int port = 23000)
        {
            // 기본 IP 및 포트 설정
            if (ipaddr == null)
                ipaddr = IPAddress.Loopback; // 기본 : localhost (127.0.0.1)

            if (port <= 0 || mPort > 65535)
                port = 23000; // 기본 포트

            mIP = ipaddr;
            mPort = port;

            //(1) 지정한 IP와 포트로 TcpListener 생성
            mTCPListener = new TcpListener(mIP, mPort);

            try
            {
                //(2) 리스너 시작 - 비동기적으로 클라이언트 연결 대기
                mTCPListener.Start();
                Console.WriteLine($"Server started on {mIP.ToString()}:{mPort}");

                KeepRunning = true;

                // 클라이언트 연결 수락 루프
                while (KeepRunning)
                {
                    Console.WriteLine("클라이언트 연결을 대기 중입니다...");
                    //(3) 비동기 Accept : 대기 중에도 프로그램 멈추지 않음
                    TcpClient client = await mTCPListener.AcceptTcpClientAsync();
                    Console.WriteLine("클라이언트가 연결되었습니다.");
  
                    //연결될 때마다 서버-클라 동작해야 할 로직
                    mClients.Add(client);
                    Console.WriteLine(
                        string.Format("클라이언트 연결 완료 (총 연결 수: {0}) - 원격 주소: {1}",
                        mClients.Count, client.Client.RemoteEndPoint)
                        );
                    ManageClient(client);
                }
            }
            catch (Exception ex)
            {

                Console.WriteLine($"서버 실행 중 오류 발생: {ex.Message}");
            }
        }

        // 클라이언트와의 통신 관리 메서드(비동기)
        private async void ManageClient(TcpClient client)
        {
            // (4) 네트워크 스트림과 리더 생성
            NetworkStream? stream = null;
            StreamReader? reader = null;

            try
            {
                stream = client.GetStream();  // 클라이언트와 데이터 송수신용 스트림
                reader = new StreamReader(stream); // 텍스트 기반 수신 도우미

                char[] buffer = new char[1024];  // 수신 데이터 버퍼

                // 데이터 수신 루프
                while (KeepRunning)
                {
                    //(5) 비동기 Read : 클라이언트 메시지를 읽는 동안 서버는 다른 작업 가능
                    int bytesRead = await reader.ReadAsync(buffer, 0, buffer.Length);
                    if (bytesRead == 0)
                    {
                        RemoveClient(client);
                        Console.WriteLine("클라이언트가 연결을 종료했습니다.");
                        break; // 연결 종료
                    }

                    // 받은 데이터 문자열 변환 후 출력
                    string receivedData = new string(buffer, 0, bytesRead);
                    Console.WriteLine($"수신한 데이터: {receivedData}");

                    _ = SendToAll(receivedData);
                }
            }
            catch (Exception ex)
            {

                Console.WriteLine($"클라이언트 처리 중 오류 발생: {ex.Message}");
                RemoveClient(client);
            }
        }

        private void RemoveClient(TcpClient client)
        {
            if (mClients.Contains(client))
            { 
                mClients.Remove(client);
                Debug.WriteLine(
                    string.Format("클라이언트 연결 종료, 총 연결 수: {0}", mClients.Count));
            }
        }

        public async Task SendToAll(string Msg)
        {
            if (string.IsNullOrEmpty(Msg))
            {
                return;
            }

            try
            {
                byte[] buffMessage = Encoding.ASCII.GetBytes(Msg);

                foreach (TcpClient clnt in mClients)
                {
                    //(6)
                    await clnt.GetStream().WriteAsync(buffMessage, 0, buffMessage.Length);
                }
            }
            catch (Exception excp)
            {
                Console.WriteLine($"전송 중 오류 발생: {excp.Message}");
            }
        }
    }
}
